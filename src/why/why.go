// Package why explains a report to a person: what is wrong, why it stays wrong,
// what it leads to, and what to do. It decides nothing that the checks did not,
// and it says how sure each reason is.
package why

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

// ErrName means that the cluster has nothing with the name that was asked for.
var ErrName = errors.New("not found")

// Sure says how well a reason is supported.
type Sure string

const (
	Proven  Sure = "PROVEN"  // the cluster itself says so
	Unknown Sure = "UNKNOWN" // nothing that Voight may read says why
)

// Answer explains one difference.
type Answer struct {
	What     string
	Sure     Sure
	Why      string
	Leads    string // what it leads to. Empty if that depends on the setting
	Do       []string
	Since    string // empty if it is not known
	Evidence []string
}

// Write explains every difference in the report, or only those about one name.
func Write(w io.Writer, s *snapshot.Snapshot, r *report.Report, name string) error {
	var found []classify.Result
	for _, d := range r.Divergences {
		if name == "" || slices.Contains(names(d.Record), name) {
			found = append(found, d)
		}
	}
	unread := 0
	for _, f := range r.Unverifiable {
		if name == "" || slices.Contains(names(f.Record), name) {
			unread++
		}
	}
	if name != "" && len(found) == 0 && unread == 0 && !known(s, name) {
		return fmt.Errorf("%w: no topic, user, client or listener called %q was read in cluster %s", ErrName, name, s.Cluster.Name)
	}

	var b strings.Builder
	about := ""
	if name != "" {
		about = " with " + name
	}
	if len(found) == 0 {
		fmt.Fprintf(&b, "Nothing wrong was found%s.\n", about)
	}
	for i, d := range found {
		if i > 0 {
			b.WriteString("\n")
		}
		Explain(s, d).write(&b)
	}
	if unread > 0 {
		fmt.Fprintf(&b, "\nNot checked%s: %d settings. \"voight check\" lists them, with the reasons.\n", about, unread)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func (a Answer) write(b *strings.Builder) {
	line := func(label, text string) {
		if text != "" {
			fmt.Fprintf(b, "  %-10s %s\n", label, text)
		}
	}
	fmt.Fprintf(b, "%s\n\n", a.What)
	line("Why", string(a.Sure)+". "+a.Why)
	line("Leads to", a.Leads)
	line("Open for", a.Since)
	for i, d := range a.Do {
		line([]string{"Do", ""}[min(i, 1)], d)
	}
	for i, e := range a.Evidence {
		line([]string{"Evidence", ""}[min(i, 1)], e)
	}
}

// Explain answers for one difference.
func Explain(s *snapshot.Snapshot, d classify.Result) Answer {
	r := d.Record
	a := describe(s, r)
	a.Evidence = d.Evidence
	if v, ok := d.Age.Value(); ok {
		if n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64); err == nil && n > 0 { // the first look at it gives 0
			a.Since = duration(n * 1000)
			if d.IsMinimum {
				a.Since = "at least " + a.Since
			}
			if d.Escalated {
				a.Since += ", which is longer than the operator should need"
			}
		}
	}
	if a.Sure == Proven {
		return a // the check itself found the reason
	}

	a.Sure = Unknown
	res, declared := resource(s, r.Resource)
	field := r.Difference.Field
	switch {
	case !declared && r.Resource.Kind == "KafkaUser":
		// The User Operator deletes the ACLs of users that have no KafkaUser, so
		// its absence does not explain an ACL that stays.
		a.Why = "No KafkaUser declares it. The User Operator should delete such a permission in its next round."
		a.Do = append(a.Do, "Wait, and ask again."+round(d)+" If it stays, check that the User Operator is running.",
			"If the permission is needed, declare it in a KafkaUser.")
	case !declared:
		a.Sure = Proven
		a.Why = "No " + r.Resource.Kind + " declares it, so the operator does not manage it."
	case strings.HasPrefix(field, "partition."):
		a.Why = "Kafka says which broker is behind, and not why. The broker's pod and log are the place to look."
	case res.Annotations["strimzi.io/pause-reconciliation"] == "true":
		a.Sure = Proven
		a.Why = fmt.Sprintf("The operator is paused for the %s resource %s, so it corrects nothing here.", r.Resource.Kind, res.Name)
		a.Evidence = append([]string{"annotation strimzi.io/pause-reconciliation: \"true\""}, a.Evidence...)
		a.Do = append([]string{
			"Find out why it was paused. Then let the operator work again:",
			fmt.Sprintf("  kubectl annotate %s %s -n %s strimzi.io/pause-reconciliation-", strings.ToLower(r.Resource.Kind), res.Name, s.Cluster.Namespace),
		}, a.Do...)
	case behind(res):
		a.Sure = Proven
		a.Why = "The operator has not handled the latest change to this resource yet."
		a.Evidence = append([]string{"status.observedGeneration is older than metadata.generation"}, a.Evidence...)
		a.Do = append([]string{"Wait, and ask again. If it stays, read the operator's log."}, a.Do...)
	case notReady(res) != "":
		a.Sure = Proven
		a.Why = "The operator reports that this resource is not ready: " + notReady(res) + "."
		a.Do = append([]string{"Read the operator's log for this resource."}, a.Do...)
	default:
		a.Why = "The operator is not paused, and says that it handled this resource. Voight cannot tell a change made in Kafka from one that was never applied."
		a.Do = append([]string{"Wait for the operator's next round, and ask again." + round(d)}, a.Do...)
	}
	return a
}

func describe(s *snapshot.Snapshot, r record.Record) Answer {
	d, name := r.Difference, r.Resource.Name
	if _, entity, ok := strings.Cut(name, ":"); ok {
		name = entity // something that no resource declares
	}
	want, got := say(d.Declared), say(d.Observed)
	parts := strings.Split(d.Field, ".")

	switch {
	case d.Field == "exists" && got == "absent":
		return Answer{What: fmt.Sprintf("Topic %s is declared, but Kafka does not have it.", name),
			Leads: "Applications that use the topic fail, or create it with default settings if the brokers allow that."}
	case d.Field == "exists":
		return Answer{What: fmt.Sprintf("Topic %s is in Kafka, but no KafkaTopic declares it.", name),
			Leads: "Its settings are in no file, so a rebuilt cluster would not have it.",
			Do:    []string{"Add a KafkaTopic for it, or delete it if nobody uses it."}}
	case d.Field == "partitions":
		return Answer{What: fmt.Sprintf("Topic %s has %s partitions. You declared %s.", name, got, want)}
	case d.Field == "replicationFactor":
		return Answer{What: fmt.Sprintf("Topic %s has %s copies of its data. You declared %s.", name, got, want)}

	case parts[0] == "config":
		key := strings.TrimPrefix(d.Field, "config.")
		a := Answer{What: fmt.Sprintf("Topic %s: %s is %s in Kafka. You declared %s.", name, key, human(key, got), human(key, want))}
		if want == "absent" {
			a.What = fmt.Sprintf("Topic %s: %s is set to %s in Kafka. Your KafkaTopic does not mention it.", name, key, human(key, got))
		} else if got == "absent" {
			a.What = fmt.Sprintf("Topic %s: you declared %s as %s, and Kafka does not have that setting.", name, key, human(key, want))
		}
		w, g, ok := numbers(want, got)
		if ok && key == "retention.ms" && g >= 0 && (w < 0 || g < w) {
			a.Leads = fmt.Sprintf("Kafka may delete messages after %s, sooner than you asked.", duration(g))
		}
		if want != "absent" {
			a.Do = []string{"If Kafka has the value you want, change the KafkaTopic instead."}
		}
		return a

	case parts[0] == "acl":
		rule := rule(strings.TrimPrefix(d.Field, "acl."))
		if want == "absent" {
			return Answer{What: fmt.Sprintf("%s has a permission that you did not declare: %s.", name, rule),
				Leads: "Whoever holds this user's credential can use the permission."}
		}
		return Answer{What: fmt.Sprintf("%s does not have a permission that you declared: %s.", name, rule),
			Leads: "Requests that need the permission are refused."}

	case parts[0] == "partition" && len(parts) == 3 && parts[2] == "leader":
		return Answer{What: fmt.Sprintf("Topic %s, partition %s has no leader.", name, parts[1]),
			Leads: "Nobody can read from the partition or write to it.",
			Do:    []string{"Look at the brokers that hold it: kubectl get pods -n " + s.Cluster.Namespace}}
	case parts[0] == "partition":
		return Answer{What: fmt.Sprintf("Topic %s, partition %s: only brokers %s have all the messages. It should be %s.", name, parts[1], got, want),
			Leads: "Fewer copies are up to date, so losing another broker can stop writes or lose messages.",
			Do:    []string{"Look at the broker that is missing: kubectl get pods -n " + s.Cluster.Namespace}}

	case parts[0] == "identity" && strings.HasSuffix(d.Field, ".consumer"):
		_, client, _ := strings.Cut(string(d.Side), "/")
		return Answer{What: fmt.Sprintf("Client %s still trusts an old certificate authority (CA).", client),
			Sure:  Proven,
			Why:   "It started before the current CA certificate was made, and it received the certificate in a way that Kubernetes does not update.",
			Leads: "It cannot connect to a broker that presents a certificate from the new CA.",
			Do: []string{fmt.Sprintf("Restart %s, so that it reads the new certificate.", client),
				"To prevent this, mount the Secret as a volume without subPath, and have the client reload it."}}
	case parts[0] == "identity" && strings.HasSuffix(d.Field, ".expiry"):
		a := Answer{What: fmt.Sprintf("The certificate of listener %s expires on %s. It should have been renewed by now.", parts[1], date(got)),
			Leads: "If nothing renews it, clients refuse the listener from that date."}
		if k, _, ok := s.Declared.Kafka.Get(); ok && k.Spec["maintenanceTimeWindows"] != nil {
			a.Do = []string{"The Kafka resource has maintenanceTimeWindows. The operator renews only inside them, so check that they are right."}
		}
		return a
	}
	return Answer{What: fmt.Sprintf("%s %s: %s is %s. You declared %s.", r.Resource.Kind, name, d.Field, got, want)}
}

// names are the words by which a person may ask for a record.
func names(r record.Record) []string {
	out := []string{r.Resource.Name}
	if _, entity, ok := strings.Cut(r.Resource.Name, ":"); ok {
		out = append(out, entity, strings.TrimPrefix(entity, "User:"), strings.TrimPrefix(entity, "User:CN="))
	}
	if r.Difference != nil {
		kind, side, ok := strings.Cut(string(r.Difference.Side), ":")
		if ok && kind == "consumer" {
			_, side, _ = strings.Cut(side, "/")
		}
		if ok {
			out = append(out, side)
		}
	}
	return out
}

func known(s *snapshot.Snapshot, name string) bool {
	if name == s.Cluster.Name {
		return true
	}
	topics, _, _ := s.Declared.Topics.Get()
	users, _, _ := s.Declared.Users.Get()
	for _, r := range slices.Concat(topics, users) {
		if r.Name == name {
			return true
		}
	}
	onBroker, _, _ := s.Observed.Topics.Get()
	listeners, _, _ := s.Observed.Listeners.Get()
	pods, _, _ := s.Observed.Pods.Get()
	return slices.ContainsFunc(onBroker, func(t snapshot.Topic) bool { return t.Name == name }) ||
		slices.ContainsFunc(listeners, func(l snapshot.Listener) bool { return l.Name == name }) ||
		slices.ContainsFunc(pods, func(p snapshot.Pod) bool { return p.Workload == name })
}

func resource(s *snapshot.Snapshot, id record.Resource) (snapshot.Resource, bool) {
	var list []snapshot.Resource
	switch id.Kind {
	case "Kafka":
		k, _, ok := s.Declared.Kafka.Get()
		return k, ok
	case "KafkaTopic":
		list, _, _ = s.Declared.Topics.Get()
	case "KafkaUser":
		list, _, _ = s.Declared.Users.Get()
	}
	i := slices.IndexFunc(list, func(r snapshot.Resource) bool { return r.Name == id.Name })
	if i < 0 {
		return snapshot.Resource{}, false
	}
	return list[i], true
}

func behind(r snapshot.Resource) bool {
	want, got, ok := numbers(say(r.Generation), say(r.Status.ObservedGeneration))
	return ok && got < want
}

func notReady(r snapshot.Resource) string {
	for _, c := range r.Status.Conditions {
		if c.Type == "Ready" && c.Status == "False" {
			if c.Reason == "" {
				return "it gives no reason"
			}
			return c.Reason
		}
	}
	return ""
}

func round(d classify.Result) string {
	n, err := strconv.ParseInt(say(d.Bound.Seconds), 10, 64)
	if err != nil {
		return ""
	}
	return fmt.Sprintf(" It should need at most %s.", duration(n*1000))
}

// say returns a value as text, and "" if it is not known.
func say(f graph.Fact) string {
	v, ok := f.Value()
	if !ok {
		return ""
	}
	if text, ok := v.(string); ok {
		return text
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func numbers(a, b string) (int64, int64, bool) {
	x, err := strconv.ParseInt(a, 10, 64)
	y, err2 := strconv.ParseInt(b, 10, 64)
	return x, y, err == nil && err2 == nil
}

func human(key, value string) string {
	n, err := strconv.ParseInt(value, 10, 64)
	switch {
	case err != nil:
		return value
	case n == -1 && strings.HasPrefix(key, "retention."):
		return value + " (no limit)"
	case n > 0 && strings.HasSuffix(key, ".ms"):
		return fmt.Sprintf("%s (%s)", value, duration(n))
	}
	return value
}

func duration(ms int64) string {
	for _, u := range []struct {
		ms   int64
		name string
	}{{86400000, "day"}, {3600000, "hour"}, {60000, "minute"}, {1000, "second"}} {
		if ms >= u.ms && ms%u.ms == 0 {
			if ms == u.ms {
				return "1 " + u.name
			}
			return fmt.Sprintf("%d %ss", ms/u.ms, u.name)
		}
	}
	return fmt.Sprintf("%g seconds", float64(ms)/1000)
}

func date(rfc3339 string) string {
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return rfc3339
	}
	return t.Format("2 January 2006")
}

// rule turns allow:write:topic:literal:orders:* into words.
func rule(s string) string {
	p := strings.Split(s, ":")
	if len(p) < 6 {
		return s
	}
	name := strings.Join(p[4:len(p)-1], ":")
	out := fmt.Sprintf("%s %s on %s %s", p[0], p[1], p[2], name)
	if p[3] != "literal" {
		out += " (" + p[3] + ")"
	}
	if host := p[len(p)-1]; host != "*" {
		out += " from " + host
	}
	return out
}
