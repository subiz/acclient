package acclient

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
	"github.com/subiz/header"
	"github.com/subiz/log"
	"google.golang.org/protobuf/proto"
)

// Audit log: see the audit log spec.
//
// Events are written to Cassandra table audit.events:
//
//	PRIMARY KEY ((hour, account_id), id), TTL 30 days
//
// where hour is the GMT+0 hour (yyyymmddhh) the event was written, so an event
// that is retried past midnight lands in the next day's GCS file. A daily cron
// job packs each (account, day) into subiz-audit/<account-id>/<YYMMDD>.dat.
//
// Audit never blocks the caller: events go to an in-memory queue that is
// flushed every second. A failed write is retried on the next flush; when the
// queue is full the event is dropped and reported through log.

const (
	AuditNoAccount     = "_none"
	auditQueueSize     = 10000
	auditFlushInterval = time.Second
	auditMaxRetry      = 30 // flushes, ~30 seconds
)

type auditItem struct {
	ev    *header.AuditEvent
	retry int
}

var (
	auditLock    = &sync.Mutex{}
	auditQueue   []auditItem
	auditStarted bool
	auditDropped int64
)

// Audit records an audit event asynchronously.
// Missing id, created, account_id, severity, host are filled in.
// The event must never carry passwords, OTPs, access tokens or message content.
func Audit(ev *header.AuditEvent) {
	if ev == nil {
		return
	}
	ev = proto.Clone(ev).(*header.AuditEvent)
	now := time.Now()
	if ev.Id == "" {
		ev.Id = gocql.UUIDFromTime(now).String()
	}
	if ev.Created == 0 {
		ev.Created = now.UnixMilli()
	}
	if ev.AccountId == "" {
		ev.AccountId = AuditNoAccount
	}
	if ev.Severity == "" {
		ev.Severity = "info"
	}
	if ev.Host == "" {
		ev.Host = hostname
	}

	auditLock.Lock()
	if !auditStarted {
		auditStarted = true
		go auditLoop()
	}
	if len(auditQueue) >= auditQueueSize {
		auditDropped++
		dropped := auditDropped
		auditLock.Unlock()
		log.Track(context.Background(), "audit-dropped", "account_id", ev.AccountId, "action", ev.Action, "actor_id", ev.ActorId, "dropped", dropped)
		return
	}
	auditQueue = append(auditQueue, auditItem{ev: ev})
	auditLock.Unlock()
}

func auditLoop() {
	waitUntilReady()
	for {
		time.Sleep(auditFlushInterval)
		flushAudit()
	}
}

// flushAudit writes the queued events, one unlogged batch per partition.
func flushAudit() {
	auditLock.Lock()
	items := auditQueue
	auditQueue = nil
	auditLock.Unlock()
	if len(items) == 0 {
		return
	}

	now := time.Now()
	hour := AuditHour(now)
	type pkey struct {
		hour int
		acc  string
	}
	groups := map[pkey][]auditItem{}
	for _, it := range items {
		if it.ev.Recorded == 0 {
			// recorded (and therefore the hour partition) is fixed on the
			// first attempt so a retry overwrites the same row
			it.ev.Recorded = now.UnixMilli()
		}
		k := pkey{hour: AuditHour(time.UnixMilli(it.ev.Recorded)), acc: it.ev.AccountId}
		if k.hour == 0 {
			k.hour = hour
		}
		groups[k] = append(groups[k], it)
	}

	var failed []auditItem
	for k, group := range groups {
		batch := session.NewBatch(gocql.UnloggedBatch)
		for _, it := range group {
			data, err := proto.Marshal(it.ev)
			if err != nil {
				continue
			}
			batch.Query(`INSERT INTO audit.events(hour, account_id, id, category, action, severity, actor_id, ip, data) VALUES(?,?,?,?,?,?,?,?,?)`,
				k.hour, k.acc, it.ev.Id, it.ev.Category, it.ev.Action, it.ev.Severity, it.ev.ActorId, it.ev.GetDevice().GetIp(), data)
		}
		if err := session.ExecuteBatch(batch); err != nil {
			for _, it := range group {
				it.retry++
				if it.retry > auditMaxRetry {
					log.Track(context.Background(), "audit-write-failed", "account_id", it.ev.AccountId, "id", it.ev.Id, "action", it.ev.Action, "err", err.Error())
					continue
				}
				failed = append(failed, it)
			}
		}
	}

	if len(failed) > 0 {
		auditLock.Lock()
		auditQueue = append(failed, auditQueue...)
		if len(auditQueue) > auditQueueSize {
			auditQueue = auditQueue[:auditQueueSize]
		}
		auditLock.Unlock()
	}
}

// AuditHour returns the GMT+0 hour partition key yyyymmddhh of t
func AuditHour(t time.Time) int {
	t = t.UTC()
	return t.Year()*1000000 + int(t.Month())*10000 + t.Day()*100 + t.Hour()
}

// ListAuditEvents returns the audit events of an account written in [from, to),
// newest hour last. Only the last 30 days are in Cassandra; older events are
// in the GCS .dat files. Filters are applied by the caller.
func ListAuditEvents(accid string, from, to time.Time) ([]*header.AuditEvent, error) {
	waitUntilReady()
	accid = strings.TrimSpace(accid)
	if accid == "" {
		accid = AuditNoAccount
	}
	out := []*header.AuditEvent{}
	from = from.UTC().Truncate(time.Hour)
	for h := from; h.Before(to); h = h.Add(time.Hour) {
		iter := session.Query(`SELECT data FROM audit.events WHERE hour=? AND account_id=?`, AuditHour(h), accid).Iter()
		data := []byte{}
		for iter.Scan(&data) {
			ev := &header.AuditEvent{}
			if err := proto.Unmarshal(data, ev); err == nil {
				out = append(out, ev)
			}
			data = []byte{}
		}
		if err := iter.Close(); err != nil {
			return nil, log.ERetry(err, log.M{"account_id": accid, "hour": strconv.Itoa(AuditHour(h))})
		}
	}
	return out, nil
}
