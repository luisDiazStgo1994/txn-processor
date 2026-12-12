package aggregator_test

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/luisDiazStgo1994/txn-processor/internal/aggregator"
	"github.com/luisDiazStgo1994/txn-processor/internal/parser"
	"github.com/luisDiazStgo1994/txn-processor/internal/storage"
)

// csvWith is a helper that prepends the header to a CSV body.
func csvWith(rows string) string {
	return "id,date,transaction\n" + rows
}

// newAgg builds an Aggregator backed by a fresh MockRepository.
func newAgg(csv, fileKey string) (*aggregator.Aggregator, *storage.MockRepository) {
	repo := storage.NewMockRepository()
	p := parser.NewCsvParser(strings.NewReader(csv))
	agg := aggregator.New(p, repo, "ACC-001", fileKey, 100, 20, 10)
	return agg, repo
}

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-9
}

func TestCompute_TotalBalance(t *testing.T) {
	csv := csvWith("0,15/07/2026,+60.5\n1,28/07/2026,-10.3\n2,02/08/2026,-20.46\n")
	agg, _ := newAgg(csv, "key1")

	summary, err := agg.Compute(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := 60.5 + (-10.3) + (-20.46)
	if !approxEqual(summary.TotalBalance, want) {
		t.Errorf("TotalBalance = %v, want %v", summary.TotalBalance, want)
	}
}

func TestCompute_ByMonthAggregates(t *testing.T) {
	csv := csvWith("0,15/07/2026,+60.5\n1,28/07/2026,-10.3\n2,02/08/2026,-20.46\n")
	agg, _ := newAgg(csv, "key2")

	summary, err := agg.Compute(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ys2026, ok := summary.ByYear["2026"]
	if !ok {
		t.Fatal("missing 2026 in ByYear")
	}

	july, ok := ys2026.ByMonth["July"]
	if !ok {
		t.Fatal("missing July in ByYear[2026].ByMonth")
	}
	if july.TxnCount != 2 {
		t.Errorf("July TxnCount = %d, want 2", july.TxnCount)
	}
	if july.AvgCredit != 60.5 {
		t.Errorf("July AvgCredit = %v, want 60.5", july.AvgCredit)
	}
	if july.AvgDebit != -10.3 {
		t.Errorf("July AvgDebit = %v, want -10.3", july.AvgDebit)
	}
	if july.MonthNum != 7 {
		t.Errorf("July MonthNum = %d, want 7", july.MonthNum)
	}

	aug, ok := ys2026.ByMonth["August"]
	if !ok {
		t.Fatal("missing August in ByYear[2026].ByMonth")
	}
	if aug.TxnCount != 1 {
		t.Errorf("August TxnCount = %d, want 1", aug.TxnCount)
	}
	if aug.AvgDebit != -20.46 {
		t.Errorf("August AvgDebit = %v, want -20.46", aug.AvgDebit)
	}
}

func TestCompute_MalformedRowSkipped(t *testing.T) {
	// row 1 has a bad date — should be skipped without aborting the run
	csv := csvWith("0,15/07/2026,+60.5\n1,baddate,-10.3\n2,02/08/2026,-20.46\n")
	agg, _ := newAgg(csv, "key3")

	summary, err := agg.Compute(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := 60.5 + (-20.46) // row 1 skipped
	if !approxEqual(summary.TotalBalance, want) {
		t.Errorf("TotalBalance = %v, want %v", summary.TotalBalance, want)
	}
	ys := summary.ByYear["2026"]
	if len(ys.ByMonth) != 2 {
		t.Errorf("ByYear[2026].ByMonth len = %d, want 2", len(ys.ByMonth))
	}
}

func TestCompute_FileProcessingStatusDone(t *testing.T) {
	csv := csvWith("0,15/07/2026,+60.5\n")
	agg, repo := newAgg(csv, "key4")

	if _, err := agg.Compute(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	fp, err := repo.GetFileProcessing(context.Background(), "key4")
	if err != nil {
		t.Fatalf("get file processing: %v", err)
	}
	if fp.Status != storage.FileStatusDone {
		t.Errorf("Status = %q, want %q", fp.Status, storage.FileStatusDone)
	}
}

func TestCompute_ContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already done before Compute is called

	csv := csvWith("0,15/07/2026,+60.5\n1,28/07/2026,-10.3\n")
	agg, repo := newAgg(csv, "key5")

	_, err := agg.Compute(ctx)
	if err == nil {
		t.Fatal("expected error on cancelled context, got nil")
	}

	fp, _ := repo.GetFileProcessing(context.Background(), "key5")
	if fp.Status != storage.FileStatusFailed {
		t.Errorf("Status = %q, want %q", fp.Status, storage.FileStatusFailed)
	}
}

func TestCompute_CheckpointFlushedMidFile(t *testing.T) {
	// checkpointInterval=2, 4 rows → checkpoint should be flushed after row 2
	csv := csvWith("0,15/07/2026,+10\n1,16/07/2026,+20\n2,17/07/2026,+30\n3,18/07/2026,+40\n")
	repo := storage.NewMockRepository()
	p := parser.NewCsvParser(strings.NewReader(csv))
	agg := aggregator.New(p, repo, "ACC-001", "key6", 2, 20, 10)

	if _, err := agg.Compute(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	fp, err := repo.GetFileProcessing(context.Background(), "key6")
	if err != nil {
		t.Fatalf("get file processing: %v", err)
	}
	// Final checkpoint = txnCount = 4
	if fp.CheckpointRow != 4 {
		t.Errorf("CheckpointRow = %d, want 4", fp.CheckpointRow)
	}
}

func TestCompute_MonthlyTotals(t *testing.T) {
	csv := csvWith("0,15/07/2026,+60.5\n1,20/07/2026,+10.1\n2,28/07/2026,-10.3\n3,02/08/2026,-20.46\n")
	agg, _ := newAgg(csv, "key7")

	summary, err := agg.Compute(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !summary.TotalsTracked {
		t.Error("TotalsTracked = false, want true")
	}

	july := summary.ByYear["2026"].ByMonth["July"]
	if july.TotalCreditCents != 7060 {
		t.Errorf("July TotalCreditCents = %d, want 7060", july.TotalCreditCents)
	}
	if july.TotalDebitCents != -1030 {
		t.Errorf("July TotalDebitCents = %d, want -1030", july.TotalDebitCents)
	}
	if !approxEqual(july.Net(), 60.3) {
		t.Errorf("July Net = %v, want 60.3", july.Net())
	}

	aug := summary.ByYear["2026"].ByMonth["August"]
	if aug.TotalCreditCents != 0 {
		t.Errorf("August TotalCreditCents = %d, want 0", aug.TotalCreditCents)
	}
	if !approxEqual(aug.TotalDebit(), -20.46) {
		t.Errorf("August TotalDebit = %v, want -20.46", aug.TotalDebit())
	}
}

func TestCompute_MonthlyTotalsExactOverManyRows(t *testing.T) {
	// 1000 credits of 0.10 sum to 100.00 exactly in cents, while a naive
	// float64 sum drifts away from 100.
	var b strings.Builder
	for i := 0; i < 1000; i++ {
		b.WriteString(strconv.Itoa(i) + ",15/07/2026,+0.10\n")
	}
	agg, _ := newAgg(csvWith(b.String()), "key8")

	summary, err := agg.Compute(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	july := summary.ByYear["2026"].ByMonth["July"]
	if july.TotalCreditCents != 10000 {
		t.Errorf("TotalCreditCents = %d, want 10000", july.TotalCreditCents)
	}
}

func TestCompute_MonthlyTotalsSurviveCheckpointResume(t *testing.T) {
	// The first run fails after a checkpoint at row 2; the second run
	// resumes from it and must not lose the totals of rows 1 and 2.
	csv := csvWith("0,15/07/2026,+10\n1,16/07/2026,-4\n2,17/07/2026,+30\n3,18/07/2026,-6\n")
	repo := storage.NewMockRepository()
	first := aggregator.New(parser.NewCsvParser(strings.NewReader(csv)), repo, "ACC-001", "key9", 2, 20, 10)
	if _, err := first.Compute(context.Background()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	// Simulate a crash right after the mid-file checkpoint at row 2.
	fp, _ := repo.GetFileProcessing(context.Background(), "key9")
	fp.Status = storage.FileStatusFailed
	fp.CheckpointRow = 2
	repo.UpdateFileProcessing(context.Background(), fp)
	// Store the partial summary of rows 1-2 as the checkpoint.
	fs, _ := repo.GetFileSummary(context.Background(), "key9")
	partial := csvWith("0,15/07/2026,+10\n1,16/07/2026,-4\n")
	tmp := aggregator.New(parser.NewCsvParser(strings.NewReader(partial)), storage.NewMockRepository(), "ACC-001", "tmp", 100, 20, 10)
	checkpoint, err := tmp.Compute(context.Background())
	if err != nil {
		t.Fatalf("building checkpoint: %v", err)
	}
	fs.SummaryJSON, _ = json.Marshal(checkpoint)
	repo.UpdateFileSummary(context.Background(), fs)

	second := aggregator.New(parser.NewCsvParser(strings.NewReader(csv)), repo, "ACC-001", "key9", 2, 20, 10)
	summary, err := second.Compute(context.Background())
	if err != nil {
		t.Fatalf("resume run: %v", err)
	}
	july := summary.ByYear["2026"].ByMonth["July"]
	if july.TotalCreditCents != 4000 || july.TotalDebitCents != -1000 {
		t.Errorf("totals = %d / %d, want 4000 / -1000", july.TotalCreditCents, july.TotalDebitCents)
	}
}

func TestCompute_BackfillsTotalsFromLegacyCheckpoint(t *testing.T) {
	// A checkpoint written before totals existed has no TotalsTracked or
	// Total*Cents fields. Resuming must rebuild them from the averages.
	legacy := []byte(`{"AccountID":"ACC-001","TotalBalance":6,"ByYear":{"2026":{"TxnCount":2,"ByMonth":{"July":{"Month":"July","MonthNum":7,"TxnCount":2,"AvgCredit":10.1,"AvgDebit":-4.1,"CreditCount":1,"DebitCount":1}}}},"InvalidRows":0}`)
	repo := storage.NewMockRepository()
	ctx := context.Background()
	repo.CreateFileProcessing(ctx, storage.FileProcessingRow{
		IdempotencyKey: "key10",
		AccountID:      "ACC-001",
		Status:         storage.FileStatusFailed,
		CheckpointRow:  2,
	})
	repo.CreateFileSummary(ctx, storage.FileSummaryRow{
		IdempotencyKey: "key10",
		AccountID:      "ACC-001",
		SummaryJSON:    legacy,
	})

	csv := csvWith("0,15/07/2026,+10.1\n1,16/07/2026,-4.1\n2,17/07/2026,+30\n")
	agg := aggregator.New(parser.NewCsvParser(strings.NewReader(csv)), repo, "ACC-001", "key10", 100, 20, 10)
	summary, err := agg.Compute(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !summary.TotalsTracked {
		t.Error("TotalsTracked = false after backfill, want true")
	}
	july := summary.ByYear["2026"].ByMonth["July"]
	if july.TotalCreditCents != 4010 {
		t.Errorf("TotalCreditCents = %d, want 4010", july.TotalCreditCents)
	}
	if july.TotalDebitCents != -410 {
		t.Errorf("TotalDebitCents = %d, want -410", july.TotalDebitCents)
	}
}
