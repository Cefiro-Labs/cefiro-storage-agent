package reporting

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func buildLargeOSDDump(n int) []byte {
	var sb strings.Builder
	sb.Grow(n * 256)
	sb.WriteString(`{"epoch":1234,"fsid":"11111111-2222-3333-4444-555555555555","osds":[`)
	for i := range n {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"osd":%d,"up":1,"in":1,"weight":1,"primary_affinity":1,"up_from":100,"up_thru":1200,"down_at":0,"lost_at":0,"public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.%d.%d:6800"}]},"cluster_addrs":{"addrvec":[{"type":"v2","addr":"10.1.%d.%d:6801"}]},"uuid":"00000000-0000-0000-0000-%012d","state":["exists","up"]}`,
			i, i/250, i%250, i/250, i%250, i)
	}
	sb.WriteString(`],"pools":[{"pool":1,"pool_name":"rbd","size":3,"min_size":2}]}`)
	return []byte(sb.String())
}

func buildLargeOSDMetadata(n int) []byte {
	var sb strings.Builder
	sb.Grow(n * 300)
	sb.WriteByte('[')
	for i := range n {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"id":%d,"arch":"x86_64","back_addr":"10.1.%d.%d:6801","bluefs":"1","bluestore_bdev_dev_node":"/dev/nvme%dn1","bluestore_bdev_rotational":"0","ceph_release":"squid","ceph_version":"ceph version 19.2.1","cpu":"AMD EPYC","distro":"ubuntu","front_addr":"10.0.%d.%d:6800","hostname":"node-%03d","mem_total_kb":"263841024","osd_objectstore":"bluestore"}`,
			i, i/250, i%250, i%8, i/250, i%250, i%100)
	}
	sb.WriteByte(']')
	return []byte(sb.String())
}

func Benchmark10WH_RadosConverter2000OSDs(b *testing.B) {
	osdDump := buildLargeOSDDump(2000)
	osdMeta := buildLargeOSDMetadata(2000)
	c := rawOnlyConverters(true)

	b.Run("osd_dump_2000", func(b *testing.B) {
		ch := CephResourceChange{
			Namespace: "rook-ceph", Resource: "osd_dump",
			Payload: json.RawMessage(osdDump), Digest: "d-osd",
			ChangeType: core.ChangeTypeUpdated, ScanType: "full", MessageID: "m-osd",
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cs, err := c.BuildChangeSetFromRadosChange(ch)
			if err != nil || cs == nil {
				b.Fatalf("osd_dump failed: %v", err)
			}
		}
	})

	b.Run("osd_metadata_2000", func(b *testing.B) {
		ch := CephResourceChange{
			Namespace: "rook-ceph", Resource: "osd_metadata",
			Payload: json.RawMessage(osdMeta), Digest: "d-meta",
			ChangeType: core.ChangeTypeUpdated, ScanType: "full", MessageID: "m-meta",
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cs, err := c.BuildChangeSetFromRadosChange(ch)
			if err != nil || cs == nil || len(cs.Updated) != 2000 {
				b.Fatalf("osd_metadata failed: %v", err)
			}
		}
	})
}

func Benchmark10WH_ReportChangesWAN50Batches100msRTT(b *testing.B) {
	const batches = 50
	const rtt = 100 * time.Millisecond
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		qp := NewQueueProcessor(batches+2, logger, agenterrors.NewErrorHandler(logger), nil)
		qp.rawJSONOnly.Store(true)
		scanTime := time.Now()
		for i := range batches {
			cs := &v1.ChangeSet{
				Metadata: &v1.ChangeMetadata{
					MessageId:   fmt.Sprintf("b-%d", i),
					ScanType:    agentwire.ScanFull,
					ScanTime:    timestamppb.New(scanTime),
					SequenceNum: int32(i + 1),
				},
				Updated: []*v1.ResourceChange{{
					Identifier: &v1.ResourceIdentifier{Kind: "Pod", Namespace: "rook-ceph", Name: fmt.Sprintf("osd-%d", i)},
					RawJson:    []byte(`{"kind":"Pod"}`),
				}},
			}
			if err := qp.EnqueueChangeSet(context.Background(), cs, time.Second); err != nil {
				b.Fatal(err)
			}
		}
		trailer := &v1.ChangeSet{
			Metadata: &v1.ChangeMetadata{
				MessageId:    "trailer",
				ScanType:     agentwire.ScanFull,
				ScanTime:     timestamppb.New(scanTime),
				IsFinalBatch: true,
				SequenceNum:  batches + 1,
				TotalBatches: batches + 1,
			},
		}
		if err := qp.EnqueueChangeSet(context.Background(), trailer, time.Second); err != nil {
			b.Fatal(err)
		}
		trailerAcked := make(chan struct{})
		var mu sync.Mutex
		var ackWG sync.WaitGroup
		sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
			// Wire-serialized send (fast local write); WAN RTT is the receipt round-trip.
			mu.Lock()
			id := cs.GetMetadata().GetMessageId()
			mu.Unlock()
			ackWG.Add(1)
			go func() {
				defer ackWG.Done()
				time.Sleep(rtt) // Model the WAN round trip measured by this benchmark.
				qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})
				if id == "trailer" {
					close(trailerAcked)
				}
			}()
			return nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		b.StartTimer()
		go func() {
			defer close(done)
			qp.SendWorker(ctx, sender)
		}()
		<-trailerAcked
		b.StopTimer()
		cancel()
		<-done
		ackWG.Wait()
		b.StartTimer()
	}
}

func Benchmark10WH_ReportChangesDropAt25of50(b *testing.B) {
	const batches = 50
	const dropAt = 25
	const rtt = 50 * time.Millisecond
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		qp := NewQueueProcessor(batches+2, logger, agenterrors.NewErrorHandler(logger), nil)
		qp.rawJSONOnly.Store(true)
		scanTime := time.Now()
		for i := range batches {
			cs := &v1.ChangeSet{
				Metadata: &v1.ChangeMetadata{
					MessageId:   fmt.Sprintf("b-%d", i),
					ScanType:    agentwire.ScanFull,
					ScanTime:    timestamppb.New(scanTime),
					SequenceNum: int32(i + 1),
				},
				Updated: []*v1.ResourceChange{{
					Identifier: &v1.ResourceIdentifier{Kind: "Pod", Namespace: "rook-ceph", Name: fmt.Sprintf("osd-%d", i)},
					RawJson:    []byte(`{"kind":"Pod"}`),
				}},
			}
			if err := qp.EnqueueChangeSet(context.Background(), cs, time.Second); err != nil {
				b.Fatal(err)
			}
		}
		trailer := &v1.ChangeSet{
			Metadata: &v1.ChangeMetadata{
				MessageId:    "trailer",
				ScanType:     agentwire.ScanFull,
				ScanTime:     timestamppb.New(scanTime),
				IsFinalBatch: true,
				SequenceNum:  batches + 1,
				TotalBatches: batches + 1,
			},
		}
		if err := qp.EnqueueChangeSet(context.Background(), trailer, time.Second); err != nil {
			b.Fatal(err)
		}
		var sent atomic.Int32
		streamErrCh := make(chan error, 1)
		qp.SetStreamErrorCallback(func(err error) {
			select {
			case streamErrCh <- err:
			default:
			}
		})
		var ackWG sync.WaitGroup
		sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
			n := sent.Add(1)
			if n >= dropAt {
				return status.Error(codes.Unavailable, "connection dropped mid-scan")
			}
			id := cs.GetMetadata().GetMessageId()
			ackWG.Add(1)
			go func() {
				defer ackWG.Done()
				time.Sleep(rtt) // Model the WAN round trip measured by this benchmark.
				qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})
			}()
			return nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		b.StartTimer()
		go func() {
			defer close(done)
			qp.SendWorker(ctx, sender)
		}()
		<-streamErrCh
		<-done
		b.StopTimer()
		cancel()
		ackWG.Wait()
		if !qp.poisoned.Load() {
			b.Fatal("expected scan cycle to be poisoned after mid-scan drop")
		}
		b.StartTimer()
	}
}
