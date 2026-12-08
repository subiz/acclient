package acclient

import (
	"os"
	"strconv"

	"github.com/gocql/gocql"
	"github.com/subiz/header"
	compb "github.com/subiz/header/common"
	"testing"
	"time"
)

func TestAuditHourUsesGMT0(t *testing.T) {
	// 2026-12-09 01:30 in GMT+7 is 2026-12-08 18:30 GMT+0
	loc := time.FixedZone("ICT", 7*3600)
	got := AuditHour(time.Date(2026, 12, 9, 1, 30, 0, 0, loc))
	if got != 2026120818 {
		t.Fatalf("want 2026120818, got %d", got)
	}
}

// Needs a Cassandra with testdata/audit_schema.cql applied:
//
//	ACCLIENT_CASSANDRA_HOST=127.0.0.1 go test -run TestAuditCassandra
func TestAuditCassandra(t *testing.T) {
	if os.Getenv("ACCLIENT_CASSANDRA_HOST") == "" {
		t.Skip("ACCLIENT_CASSANDRA_HOST not set")
	}
	waitUntilReady()
	accid := "actest" + strconv.FormatInt(time.Now().UnixNano(), 36)
	start := time.Now()

	Audit(&header.AuditEvent{AccountId: accid, Category: "auth", Action: "login_success", ActorId: "agtest", Device: &compb.Device{Ip: "203.0.113.45"}})
	Audit(&header.AuditEvent{AccountId: accid, Category: "access", Action: "read_messages", Resource: "conversation:cstest", Hits: 37})
	// same id twice: retry must overwrite, not duplicate
	dup := gocql.UUIDFromTime(time.Now()).String()
	Audit(&header.AuditEvent{Id: dup, AccountId: accid, Category: "billing", Action: "bill_created"})
	Audit(&header.AuditEvent{Id: dup, AccountId: accid, Category: "billing", Action: "bill_created"})
	Audit(&header.AuditEvent{Category: "auth", Action: "login_failed", ActorId: "email:x@example.test"})
	flushAudit()

	evs, err := ListAuditEvents(accid, start.Add(-time.Hour), time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 3 {
		t.Fatalf("want 3 events, got %d", len(evs))
	}
	actions := map[string]*header.AuditEvent{}
	for _, ev := range evs {
		actions[ev.Action] = ev
		if ev.Recorded == 0 || ev.Created == 0 || ev.Host == "" || ev.Severity != "info" {
			t.Errorf("defaults not filled: %v", ev)
		}
	}
	if actions["read_messages"].GetHits() != 37 || actions["login_success"].GetDevice().GetIp() != "203.0.113.45" {
		t.Errorf("fields lost: %v", evs)
	}

	none, err := ListAuditEvents("", start.Add(-time.Hour), time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range none {
		if ev.ActorId == "email:x@example.test" && ev.AccountId == AuditNoAccount {
			found = true
		}
	}
	if !found {
		t.Errorf("event without account not stored under %s", AuditNoAccount)
	}
}
