// Package clientgolog decides what the Kubernetes client libraries write (#1684).
//
// client-go logs through klog, to stderr, past slog and past internal/redact.
// Its lines can hold the text of an API server's answer: the error of a failed
// list or watch, the object of an event it cannot read, a Warning header. Install
// is the one place that takes all of it into slog, by one rule:
//
//   - the library's own constant text, the place in its source, numbers, and the
//     values under ownText are written;
//   - an error is written by redact.LibraryErr: a Status as status, reason and
//     digest, a failed dial as such, any other text only as its type and digest;
//   - any other value is withheld: a string as its digest, the rest as its type;
//   - a line that was formatted before klog got it (klog.Errorf) is one text, in
//     which an error cannot be told apart. It is withheld whole. Its place in the
//     source says which line it is.
//
// THE LEVEL. klog's verbosity stays 0, so what the libraries write at V(1) and
// above stays off. What they write today is written whatever LOG_LEVEL is, so a
// line that reports a problem goes to WARN or ERROR and stays visible at
// LOG_LEVEL=warn: an error, a line client-go itself begins with "Warning: ", a
// klog warning, and an operation that was slower than the library's threshold.
//
// LIMIT. The constant text of a structured line is trusted. client-go breaks
// that in one place, rest.WarningLogger, which Install replaces as the default; a
// client configured with it by hand would print the header. No one does.
package clientgolog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/krateo-platformops/snowplow/internal/redact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	clientcache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// Install takes over klog and the default handler of Warning headers, for every
// client of the process. Lines go to slog.Default(), as it is when they are
// written. Call it once at the start, before a client or an informer exists:
// klog's setter is not safe beside a log call.
func Install() {
	klog.SetLoggerWithOptions(logr.New(&sink{}), klog.WriteKlogBuffer(formatted))
	rest.SetDefaultWarningHandlerWithContext(warningHeader{})
}

// write is the one place a line leaves from.
func write(level slog.Level, source string, attrs ...slog.Attr) {
	msg := "client-go message"
	switch {
	case level >= slog.LevelError:
		msg = "client-go error"
	case level >= slog.LevelWarn:
		msg = "client-go warning"
	}
	attrs = append(attrs, slog.String("source", source))
	// log-ctx-waiver: informer-event: klog hands no context over
	slog.LogAttrs(context.Background(), level, msg, attrs...)
}

// sink receives klog's structured lines. klog has already applied its verbosity.
type sink struct {
	depth  int // the stack frames between the caller and this sink
	values []any
}

func (s *sink) Init(info logr.RuntimeInfo) { s.depth = info.CallDepth }

// Enabled is always true: logr asks it before Info can raise the level.
func (s *sink) Enabled(int) bool { return true }

func (s *sink) Info(_ int, msg string, keysAndValues ...any) {
	level := slog.LevelInfo
	if strings.HasPrefix(msg, "Warning: ") {
		level = slog.LevelWarn
	}
	write(level, sourceOf(s.depth), attrsOf(msg, nil, slices.Concat(s.values, keysAndValues))...)
}

func (s *sink) Error(err error, msg string, keysAndValues ...any) {
	write(slog.LevelError, sourceOf(s.depth), attrsOf(msg, err, slices.Concat(s.values, keysAndValues))...)
}

func (s *sink) WithValues(keysAndValues ...any) logr.LogSink {
	c := *s
	c.values = slices.Concat(s.values, keysAndValues)
	return &c
}

func (s *sink) WithName(name string) logr.LogSink { return s.WithValues("logger", name) }

func (s *sink) WithCallDepth(depth int) logr.LogSink {
	c := *s
	c.depth += depth
	return &c
}

// sourceOf is the file and line that called the logger, depth frames above the
// sink method that calls sourceOf.
func sourceOf(depth int) string {
	_, file, line, ok := runtime.Caller(depth + 2)
	if !ok {
		return "unknown"
	}
	return filepath.Base(file) + ":" + strconv.Itoa(line)
}

// ownText are the keys whose value the library itself writes: a name in its
// source, a Go type, a kind. No other string is written in clear.
var ownText = map[string]bool{
	"logger": true, "reflector": true, "type": true, "controller": true, "informerName": true,
	"expectedType": true, "actualType": true, "expectedGVK": true, "actualGVK": true,
	"group": true, "version": true, "resource": true, "feature": true, "caFile": true,
	"roundTripperType": true, "notificationType": true, "stacktrace": true,
}

// attrsOf is a structured line: its constant text, its error, its values. The
// error is err, or the first value that is one.
func attrsOf(msg string, err error, keysAndValues []any) []slog.Attr {
	out := []slog.Attr{slog.String("what", msg)}
	var values []slog.Attr
	for i := 0; i+1 < len(keysAndValues); i += 2 {
		key, ok := keysAndValues[i].(string)
		if !ok {
			continue
		}
		if e, isErr := keysAndValues[i+1].(error); isErr && err == nil {
			err = e
			continue
		}
		values = append(values, valueOf(key, keysAndValues[i+1]))
	}
	if err != nil {
		out = append(out, redact.LibraryErr(err))
	}
	if len(values) > 0 {
		out = append(out, slog.GroupAttrs("values", values...))
	}
	return out
}

func valueOf(key string, v any) slog.Attr {
	if d, ok := v.(time.Duration); ok {
		return slog.Duration(key, d)
	}
	rv := reflect.ValueOf(v)
	switch {
	case !rv.IsValid():
		return slog.String(key, "nil")
	case rv.Kind() == reflect.Bool:
		return slog.Bool(key, rv.Bool())
	case rv.CanInt():
		return slog.Int64(key, rv.Int())
	case rv.CanUint():
		return slog.Uint64(key, rv.Uint())
	case rv.CanFloat():
		return slog.Float64(key, rv.Float())
	case ownText[key]:
		return slog.String(key, fmt.Sprint(v))
	case rv.Kind() == reflect.String:
		return slog.String(key, redact.Withheld(rv.String()))
	}
	return slog.String(key, fmt.Sprintf("withheld (%T)", v))
}

var (
	// klogHeader is what klog puts before a formatted line: the severity, the
	// date, the process and the place in the source.
	klogHeader = regexp.MustCompile(`^([IWEF])\d{4} \d\d:\d\d:\d\d\.\d+ +\d+ ([^ \]]+:\d+)\] `)
	// slowTrace is the first line of k8s.io/utils/trace: an operation that took
	// longer than its threshold. The name is a constant of the library.
	slowTrace = regexp.MustCompile(`^Trace\[\d+\]: "([^"\n]*)" .*\(total time: (\d+)ms\)`)
)

// formatted receives a line klog has already formatted.
func formatted(line []byte) {
	severity, source, text := "W", "unknown", strings.TrimSuffix(string(line), "\n")
	if m := klogHeader.FindStringSubmatch(text); m != nil {
		severity, source, text = m[1], m[2], text[len(m[0]):]
	}
	if m := slowTrace.FindStringSubmatch(text); m != nil {
		ms, _ := strconv.ParseInt(m[2], 10, 64)
		write(slog.LevelWarn, source, slog.String("what", "slow: "+m[1]), slog.Int64("total_ms", ms))
		return
	}
	level := slog.LevelError
	switch severity {
	case "I":
		level = slog.LevelInfo
	case "W":
		level = slog.LevelWarn
	}
	write(level, source, slog.String("what", redact.Withheld(text)))
}

// warningHeader logs that an API server's answer had a Warning header, which can
// quote the object that was sent. As client-go does, code 299 only.
type warningHeader struct{}

func (warningHeader) HandleWarningHeaderWithContext(ctx context.Context, code int, _, text string) {
	if code != 299 || text == "" {
		return
	}
	slog.WarnContext(ctx, "the API server's answer has a warning", slog.String("warning", redact.Withheld(text)))
}

// WatchErrors is the watch error handler of an informer that nothing else
// watches over. It logs event at ERROR for each failed list or watch, where
// client-go's default handler does, and is silent where that one is: a watch
// that ended normally or whose resource version is too old.
func WatchErrors(event, effect string) clientcache.WatchErrorHandlerWithContext {
	return func(ctx context.Context, _ *clientcache.Reflector, err error) {
		if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return
		}
		slog.ErrorContext(ctx, event, redact.LibraryErr(err), slog.String("effect", effect))
	}
}
