package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
)

// ── bot constants ─────────────────────────────────────────────────────────────

const (
	botMaxFileSize      = 50 * 1024 * 1024 // Telegram bot upload/download cap (50 MiB)
	botQueueCapacity    = 64
	botUploadDir        = "bot_uploads"
	botDownloadTimeout  = 5 * time.Minute
	botUpdatePollSecs   = 60
	botMaxFilenameRunes = 80
)

// ── job types ─────────────────────────────────────────────────────────────────

type jobRequest struct {
	chatID   int64
	fileID   string
	fileName string
	fileSize int
	queuedAt time.Time
}

// currentJob is published via atomic.Pointer so /status can read it lock-free
// while the worker mutates the underlying stats counters concurrently.
type currentJob struct {
	chatID    int64
	fileName  string
	startTime time.Time
	stats     *stats
	pool      *proxyPool
}

// ── bot state ─────────────────────────────────────────────────────────────────

type telegramBot struct {
	api          *tgbotapi.BotAPI
	pool         *proxyPool
	queue        chan jobRequest
	allowedChats map[int64]struct{} // nil → accept all (logged as warning)
	current      atomic.Pointer[currentJob]
}

// ── entry point ───────────────────────────────────────────────────────────────

func runBot(ctx context.Context, pool *proxyPool) {
	token := strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN"))
	if token == "" {
		fmt.Fprintln(os.Stderr, "TELEGRAM_BOT_TOKEN is not set in .env")
		os.Exit(1)
	}

	api, err := tgbotapi.NewBotAPI(token)
	if err != nil {
		fmt.Fprintf(os.Stderr, "telegram bot init: %v\n", err)
		os.Exit(1)
	}

	allowed := parseAllowedChats(os.Getenv("TELEGRAM_ALLOWED_CHAT_IDS"))
	if allowed == nil {
		fmt.Fprintln(os.Stderr, "[BOT] WARNING: TELEGRAM_ALLOWED_CHAT_IDS is empty — bot will accept files from any chat")
	} else {
		fmt.Printf("[BOT] whitelist: %d chat(s)\n", len(allowed))
	}

	if err := os.MkdirAll(botUploadDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "create upload dir: %v\n", err)
		os.Exit(1)
	}

	b := &telegramBot{
		api:          api,
		pool:         pool,
		queue:        make(chan jobRequest, botQueueCapacity),
		allowedChats: allowed,
	}

	fmt.Printf("[BOT] @%s online — waiting for files\n", api.Self.UserName)

	go b.worker(ctx)
	b.handleUpdates(ctx)
}

func parseAllowedChats(s string) map[int64]struct{} {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	out := make(map[int64]struct{})
	for _, p := range strings.Split(s, ",") {
		id, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil || id == 0 {
			continue
		}
		out[id] = struct{}{}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (b *telegramBot) authorized(chatID int64) bool {
	if b.allowedChats == nil {
		return true
	}
	_, ok := b.allowedChats[chatID]
	return ok
}

// ── messaging helpers ─────────────────────────────────────────────────────────

func (b *telegramBot) reply(chatID int64, text string) {
	msg := tgbotapi.NewMessage(chatID, text)
	msg.DisableWebPagePreview = true
	if _, err := b.api.Send(msg); err != nil {
		fmt.Fprintf(os.Stderr, "[BOT] send to %d: %v\n", chatID, err)
	}
}

func (b *telegramBot) sendDocument(chatID int64, path, label string) {
	info, err := os.Stat(path)
	if err != nil {
		b.reply(chatID, fmt.Sprintf("%s: missing", label))
		return
	}
	if info.Size() == 0 {
		b.reply(chatID, fmt.Sprintf("%s: empty (no entries)", label))
		return
	}
	if info.Size() > botMaxFileSize {
		b.reply(chatID, fmt.Sprintf("%s: too large for Telegram (%d bytes)", label, info.Size()))
		return
	}
	doc := tgbotapi.NewDocument(chatID, tgbotapi.FilePath(path))
	doc.Caption = label
	if _, err := b.api.Send(doc); err != nil {
		fmt.Fprintf(os.Stderr, "[BOT] upload %s to %d: %v\n", label, chatID, err)
		b.reply(chatID, fmt.Sprintf("%s: upload failed", label))
	}
}

// ── update loop ───────────────────────────────────────────────────────────────

func (b *telegramBot) handleUpdates(ctx context.Context) {
	u := tgbotapi.NewUpdate(0)
	u.Timeout = botUpdatePollSecs
	updates := b.api.GetUpdatesChan(u)

	for {
		select {
		case <-ctx.Done():
			b.api.StopReceivingUpdates()
			return
		case upd, ok := <-updates:
			if !ok {
				return
			}
			b.handleUpdate(upd)
		}
	}
}

func (b *telegramBot) handleUpdate(upd tgbotapi.Update) {
	msg := upd.Message
	if msg == nil {
		return
	}
	chatID := msg.Chat.ID

	if !b.authorized(chatID) {
		b.reply(chatID, "Unauthorized.")
		fmt.Fprintf(os.Stderr, "[BOT] denied chat %d (user @%s)\n", chatID, msg.From.UserName)
		return
	}

	if msg.IsCommand() {
		b.handleCommand(msg)
		return
	}
	if msg.Document != nil {
		b.handleDocument(msg)
		return
	}
}

// ── commands ──────────────────────────────────────────────────────────────────

func (b *telegramBot) handleCommand(msg *tgbotapi.Message) {
	switch msg.Command() {
	case "start", "help":
		b.reply(msg.Chat.ID,
			"Send a .txt file (one email per line, optionally email:password).\n\n"+
				"Commands:\n"+
				"/status — current job progress\n"+
				"/queue  — queue length\n"+
				"/help   — this message")
	case "status":
		b.reply(msg.Chat.ID, b.statusText())
	case "queue":
		b.reply(msg.Chat.ID, fmt.Sprintf("Queue length: %d", len(b.queue)))
	case "id":
		b.reply(msg.Chat.ID, fmt.Sprintf("chat_id: %d", msg.Chat.ID))
	default:
		b.reply(msg.Chat.ID, "Unknown command. Try /help")
	}
}

func (b *telegramBot) statusText() string {
	cur := b.current.Load()
	if cur == nil {
		return fmt.Sprintf("Idle. Queue: %d", len(b.queue))
	}

	elapsed := time.Since(cur.startTime)
	total := cur.stats.total.Load()
	checked := cur.stats.checked.Load()
	retry := cur.stats.retry.Load()
	hit := cur.stats.hit.Load()
	bad := cur.stats.bad.Load()
	inFlight := cur.stats.inFlight.Load()
	processed := checked + retry

	avgCPM := 0
	if elapsed > 0 {
		avgCPM = int(float64(processed) / elapsed.Seconds() * 60)
	}
	rem := total - processed
	if rem < 0 {
		rem = 0
	}
	var eta time.Duration
	if avgCPM > 0 {
		eta = time.Duration(float64(rem)/float64(avgCPM)*60) * time.Second
	}

	return fmt.Sprintf(
		"File: %s\n"+
			"Elapsed: %s | ETA: %s\n"+
			"Total: %d | Processed: %d (%.1f%%)\n"+
			"Hit: %d | Bad: %d | Retry: %d | InFlight: %d\n"+
			"Avg CPM: %d | Proxies: %d | Queue: %d",
		cur.fileName,
		formatDuration(elapsed), formatDuration(eta),
		total, processed, percent(processed, total),
		hit, bad, retry, inFlight,
		avgCPM, cur.pool.count.Load(), len(b.queue),
	)
}

func percent(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b) * 100
}

// ── document handling ─────────────────────────────────────────────────────────

func (b *telegramBot) handleDocument(msg *tgbotapi.Message) {
	doc := msg.Document
	chatID := msg.Chat.ID

	if doc.FileSize > botMaxFileSize {
		b.reply(chatID, fmt.Sprintf("File too large (%d bytes). Max %d.", doc.FileSize, botMaxFileSize))
		return
	}
	if !looksLikeTextFile(doc.FileName) {
		b.reply(chatID, "Only .txt files are accepted.")
		return
	}

	req := jobRequest{
		chatID:   chatID,
		fileID:   doc.FileID,
		fileName: doc.FileName,
		fileSize: doc.FileSize,
		queuedAt: time.Now(),
	}
	select {
	case b.queue <- req:
		b.reply(chatID, fmt.Sprintf("Queued: %s (%d bytes). Position: %d",
			doc.FileName, doc.FileSize, len(b.queue)))
	default:
		b.reply(chatID, "Queue is full. Try again later.")
	}
}

func looksLikeTextFile(name string) bool {
	ext := strings.ToLower(filepath.Ext(name))
	return ext == ".txt" || ext == ""
}

// ── worker (sequential) ───────────────────────────────────────────────────────

func (b *telegramBot) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-b.queue:
			b.runJob(ctx, req)
		}
	}
}

func (b *telegramBot) runJob(ctx context.Context, req jobRequest) {
	inputPath, err := b.downloadFile(ctx, req)
	if err != nil {
		b.reply(req.chatID, fmt.Sprintf("Download failed: %v", err))
		return
	}

	accounts, err := loadAccounts(inputPath)
	if err != nil {
		b.reply(req.chatID, fmt.Sprintf("Cannot read uploaded file: %v", err))
		return
	}
	if len(accounts) == 0 {
		b.reply(req.chatID, "Uploaded file is empty.")
		return
	}

	resultsDir := filepath.Join("results", fmt.Sprintf("tg_%d_%s",
		req.chatID, time.Now().Format("20060102_150405")))

	st := &stats{}
	cur := &currentJob{
		chatID:    req.chatID,
		fileName:  req.fileName,
		startTime: time.Now(),
		stats:     st,
		pool:      b.pool,
	}
	b.current.Store(cur)
	defer b.current.Store(nil)

	b.reply(req.chatID, fmt.Sprintf(
		"Started: %s\nAccounts: %d | Workers: %d\nUse /status for progress.",
		req.fileName, len(accounts), numWorkers))

	sum, err := runCheck(ctx, b.pool, accounts, resultsDir, st, false)
	if err != nil {
		b.reply(req.chatID, fmt.Sprintf("Job failed: %v", err))
		return
	}

	errStr := ""
	if len(sum.TopErrors) > 0 {
		parts := make([]string, 0, len(sum.TopErrors))
		for _, e := range sum.TopErrors {
			parts = append(parts, fmt.Sprintf("%sx%d", e.Key, e.Val))
		}
		errStr = "\nErrors: " + strings.Join(parts, " | ")
	}

	b.reply(req.chatID, fmt.Sprintf(
		"Done: %s\nTotal: %d | Hit: %d | Bad: %d | Retry: %d\nElapsed: %s | Avg CPM: %d%s",
		req.fileName, sum.Total, sum.Hit, sum.Bad, sum.Retry,
		formatDuration(sum.Elapsed), sum.AvgCPM, errStr))

	b.sendDocument(req.chatID, sum.HitPath, "hit.txt")
	b.sendDocument(req.chatID, sum.BadPath, "bad.txt")
	b.sendDocument(req.chatID, sum.RetryPath, "retry.txt")
}

// ── file download from Telegram ───────────────────────────────────────────────

func (b *telegramBot) downloadFile(ctx context.Context, req jobRequest) (string, error) {
	direct, err := b.api.GetFileDirectURL(req.fileID)
	if err != nil {
		return "", fmt.Errorf("get file URL: %w", err)
	}

	dlCtx, cancel := context.WithTimeout(ctx, botDownloadTimeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(dlCtx, http.MethodGet, direct, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return "", fmt.Errorf("http get: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("http %d", resp.StatusCode)
	}

	out := filepath.Join(botUploadDir, fmt.Sprintf("%d_%d_%s",
		req.chatID, time.Now().UnixNano(), sanitizeFilename(req.fileName)))
	f, err := os.Create(out)
	if err != nil {
		return "", err
	}
	defer f.Close()

	// LimitReader guards against advertised-size lies.
	n, err := io.Copy(f, io.LimitReader(resp.Body, botMaxFileSize+1))
	if err != nil {
		return "", fmt.Errorf("write: %w", err)
	}
	if n > botMaxFileSize {
		_ = os.Remove(out)
		return "", fmt.Errorf("file exceeds %d bytes", botMaxFileSize)
	}
	return out, nil
}

// sanitizeFilename strips path components and any character outside [A-Za-z0-9._-].
// Telegram-provided filenames are untrusted: a name like "../../etc/passwd" must
// not escape botUploadDir.
func sanitizeFilename(name string) string {
	name = filepath.Base(name)
	if name == "" || name == "." || name == ".." || name == string(filepath.Separator) {
		return "input.txt"
	}
	var sb strings.Builder
	count := 0
	for _, r := range name {
		if count >= botMaxFilenameRunes {
			break
		}
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '.', r == '_', r == '-':
			sb.WriteRune(r)
		default:
			sb.WriteRune('_')
		}
		count++
	}
	if sb.Len() == 0 {
		return "input.txt"
	}
	return sb.String()
}
